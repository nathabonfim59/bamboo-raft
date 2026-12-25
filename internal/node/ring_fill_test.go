package node

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/guest"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	ringFilledLog = "node: the guest fell silent after its VM continued; filled its vsock ring"
	ringCappedLog = "node: the guest fell silent after its VM continued; its vsock ring is not filled again"
)

// ringFake is the send ring of a fake guest. Once it is stuck, every answer
// stays in it, as after a lost kick, until it is full and the guest kicks again.
type ringFake struct {
	after string        // the call whose answer is the last to get out
	deaf  bool          // a full ring does not help
	slow  time.Duration // instead of being stuck, the guest takes this long

	mu     sync.Mutex
	stuck  bool
	slowly bool
	queued int
	free   chan struct{} // closed when the ring is taken
	knocks int
	open   int // connections of knocks that still run
}

// stickLocked loses the kick for one packet, which stays in the ring.
func (r *ringFake) stickLocked() {
	r.stuck, r.queued, r.free = true, 1, make(chan struct{})
}

// sendLocked adds a packet. It returns what to wait for, nil for nothing.
func (r *ringFake) sendLocked() <-chan struct{} {
	if !r.stuck {
		return nil
	}
	r.queued++
	if r.queued > 128 && !r.deaf {
		r.stuck = false
		close(r.free)
	}
	return r.free
}

func ringFakeWait(ctx context.Context, free <-chan struct{}) error {
	if free == nil {
		return nil
	}
	select {
	case <-free:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

// gate is the fakeGuestDialer's.
func (r *ringFake) gate(ctx context.Context, method string) error {
	r.mu.Lock()
	free, slowly := r.sendLocked(), r.slowly
	if r.after != "" && strings.HasSuffix(method, "/"+r.after) {
		r.after = ""
		if r.slowly = r.slow > 0; !r.slowly {
			r.stickLocked()
		}
	}
	r.mu.Unlock()
	if slowly {
		time.Sleep(r.slow)
	}
	return ringFakeWait(ctx, free)
}

// Knock implements ringKnocker.
func (r *ringFake) Knock(ctx context.Context, cid uint32) error {
	if cid == 0 {
		return errors.New("a knock without a CID")
	}
	r.mu.Lock()
	r.knocks++
	r.open++
	free := r.sendLocked()
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.open--
		r.mu.Unlock()
	}()
	return ringFakeWait(ctx, free)
}

func (r *ringFake) state() (knocks, open int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.knocks, r.open
}

// ringFakeDialer is the harness's dialer to guests with that ring.
type ringFakeDialer struct {
	*fakeGuestDialer
	*ringFake
}

// configure puts r between the node of cfg and its guests.
func (r *ringFake) configure(cfg *Config, rec *snapshotWarnRecorder) {
	d := cfg.GuestDialer.(*fakeGuestDialer)
	d.mu.Lock()
	d.gate = r.gate
	d.mu.Unlock()
	cfg.GuestDialer = ringFakeDialer{d, r}
	cfg.Log = slog.New(rec)
}

// ringLogKeys is all that the two WARN lines may say: of the VM only its
// sandbox id, never its CID, and nothing of the host.
var ringLogKeys = []string{"sandbox", "call", "healed", "connections", "fill_took", "call_took",
	"vm_fills", "node_fills", "limit_per_hour"}

// ringLogs returns the attributes of each WARN with the message msg.
func ringLogs(t *testing.T, rec *snapshotWarnRecorder, msg string) []map[string]slog.Value {
	t.Helper()
	rec.mu.Lock()
	defer rec.mu.Unlock()
	var out []map[string]slog.Value
	for _, r := range rec.records {
		if r.Message != msg {
			continue
		}
		if r.Level != slog.LevelWarn {
			t.Errorf("%q is logged as %v, want WARN", msg, r.Level)
		}
		attrs := map[string]slog.Value{}
		r.Attrs(func(a slog.Attr) bool {
			if !slices.Contains(ringLogKeys, a.Key) {
				t.Errorf("%q says %s=%v, which it must not", msg, a.Key, a.Value)
			}
			attrs[a.Key] = a.Value
			return true
		})
		out = append(out, attrs)
	}
	return out
}

// TestRingFillHeals: on every path that continues a VM and then needs its guest,
// a guest whose answers stay in its ring is healed by one fill, with a WARN, and
// no connection of the fill is left.
func TestRingFillHeals(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		after string // the guest's last answer before the pause
		call  string // the call that waits
		run   func(t *testing.T, configure func(*Config)) (id string)
	}{
		{"SaveSnapshot", "Freeze", "Freeze", func(t *testing.T, configure func(*Config)) string {
			h := newHarness(t, harnessOptions{configure: configure})
			id := h.create(ids.Sandbox(), snapshotResources(1)).GetSandboxId()
			if err := saveSnapshot(t.Context(), h.mg, id, "ring"); err != nil {
				t.Errorf("SaveSnapshot of a guest that was healed: %v", err)
			}
			return id
		}},
		{"SaveSnapshotCopyFails", "Freeze", "Thaw", func(t *testing.T, configure func(*Config)) string {
			fault := errors.New("copy fault")
			h := newHarness(t, harnessOptions{configure: func(cfg *Config) {
				configure(cfg)
				cfg.snapshotOptions.Copy = func(context.Context, *os.File, *os.File) error { return fault }
			}})
			id := h.create(ids.Sandbox(), snapshotResources(1)).GetSandboxId()
			err := saveSnapshot(t.Context(), h.mg, id, "ring")
			if err == nil || !strings.Contains(err.Error(), fault.Error()) || strings.Contains(err.Error(), "thaw cleanup") {
				t.Errorf("SaveSnapshot = %v, want only the copy's fault", err)
			}
			if _, _, frozen := h.freezer.state(); frozen {
				t.Error("the guest's file system is still frozen")
			}
			return id
		}},
		{"FailedSuspend", "PrepareSuspend", "Thaw", func(t *testing.T, configure func(*Config)) string {
			e := memSetup(t, configure)
			e.q.setMode(memMigrateFailed)
			mk, _ := e.key(e.id)
			e.wantRefused(e.suspend(e.id, mk), e.id, refusedSaveFailed)
			return e.id
		}},
		{"MemoryResume", "PrepareSuspend", "Ping", func(t *testing.T, configure func(*Config)) string {
			r := resumeSetup(t, configure)
			mk, _ := r.key(r.id)
			if vm := r.suspend(r.id, mk); vm.Memory == nil {
				t.Fatalf("no memory kept: %q", vm.MemoryRefused)
			}
			r.start(&nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
			return r.id
		}},
		{"NodeRestart", "", "Ping", func(t *testing.T, configure func(*Config)) string {
			svc, err := guest.New(guest.Config{
				Version: "test", UID: os.Getuid(), GID: os.Getgid(), NoSetGroups: true,
				HomeRoot: t.TempDir(), TmpRoot: t.TempDir(), Freezer: &countingFreezer{},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := svc.Shutdown(context.Background()); err != nil {
					t.Errorf("guest Shutdown: %v", err)
				}
			})
			id := ids.Sandbox()
			h := recoverFreezeHarness(t, id, svc, 0, configure)
			vm, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
			if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_READY {
				t.Errorf("the VM after the restart = %v %q, %v; want READY", vm.GetState(), vm.GetError(), err)
			}
			return id
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ring, rec := &ringFake{after: tc.after}, &snapshotWarnRecorder{}
			if tc.after == "" { // stuck since the node before
				ring.stickLocked()
			}
			id := tc.run(t, func(cfg *Config) { ring.configure(cfg, rec) })
			logs := ringLogs(t, rec, ringFilledLog)
			if len(logs) != 1 {
				t.Fatalf("%d fills logged, want 1: %v", len(logs), logs)
			}
			l := logs[0]
			if l["sandbox"].String() != id || l["call"].String() != tc.call || !l["healed"].Bool() ||
				l["vm_fills"].Uint64() != 1 || l["node_fills"].Uint64() != 1 {
				t.Errorf("the fill's log line: %v; want sandbox %s, call %s, healed, the first fill", l, id, tc.call)
			}
			knocks, open := ring.state()
			if open != 0 {
				t.Errorf("%d connections of the fill are still open", open)
			}
			if knocks > ringFillMax || l["connections"].Int64() != int64(knocks) {
				t.Errorf("%d connections, %v logged; want at most %d", knocks, l["connections"], ringFillMax)
			}
		})
	}
}

// TestRingFillGivesUp: a guest that a full ring does not wake gets one fill for
// its cont and no more. The call's own bound ends it, and all connections.
func TestRingFillGivesUp(t *testing.T) {
	t.Parallel()
	ring, rec := &ringFake{after: "Freeze", deaf: true}, &snapshotWarnRecorder{}
	h := newHarness(t, harnessOptions{configure: func(cfg *Config) {
		ring.configure(cfg, rec)
		cfg.SnapshotCleanupTimeout = 1500 * time.Millisecond
	}})
	id := h.create(ids.Sandbox(), snapshotResources(1)).GetSandboxId()
	if err := saveSnapshot(t.Context(), h.mg, id, "ring"); status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("SaveSnapshot of a silent guest = %v, want DeadlineExceeded", err)
	}
	logs := ringLogs(t, rec, ringFilledLog)
	if len(logs) != 1 || logs[0]["healed"].Bool() {
		t.Errorf("fills logged: %v; want one, not healed", logs)
	}
	if knocks, open := ring.state(); open != 0 || knocks < 2 || knocks > ringFillMax {
		t.Errorf("%d connections, %d still open; want 2 to %d, none open", knocks, open, ringFillMax)
	}
}

// TestRingFillEarlyError: a call that fails before the node looks at the ring
// says nothing about the guest. The next call after the same cont is still
// watched, and gets the fill.
func TestRingFillEarlyError(t *testing.T) {
	t.Parallel()
	ring, rec := &ringFake{}, &snapshotWarnRecorder{}
	ring.stickLocked()
	m := &Manager{ctx: t.Context(), now: time.Now, log: slog.New(rec), dialer: ringFakeDialer{ringFake: ring}}
	v := &vm{id: ids.Sandbox()}
	v.meta.VsockCID = 16
	w := m.watchCont(v)

	early := errors.New("an early error")
	if err := w.call("Freeze", func() error { return early }); !errors.Is(err, early) {
		t.Errorf("the first call = %v, want its own error", err)
	}
	if knocks, _ := ring.state(); knocks != 0 {
		t.Errorf("%d connections for a call that ended at once, want none", knocks)
	}
	if w.settled {
		t.Error("an early error settled the watch: the next call after this cont is not watched")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := w.call("Thaw", func() error { return ring.gate(ctx, "/Thaw") }); err != nil {
		t.Errorf("the call after an early error got no fill: %v", err)
	}
	if logs := ringLogs(t, rec, ringFilledLog); len(logs) != 1 || logs[0]["call"].String() != "Thaw" || !logs[0]["healed"].Bool() {
		t.Errorf("fills logged: %v; want one, for Thaw, healed", logs)
	}
	if !w.settled {
		t.Error("the watch is not settled after its fill")
	}
	if _, open := ring.state(); open != 0 {
		t.Errorf("%d connections of the fill are still open", open)
	}
}

// TestRingFillSlowGuest: a guest that is only slow answers the first connection,
// and gets no fill and no WARN.
func TestRingFillSlowGuest(t *testing.T) {
	t.Parallel()
	ring, rec := &ringFake{after: "Freeze", slow: ringFillAfter + 300*time.Millisecond}, &snapshotWarnRecorder{}
	h := newHarness(t, harnessOptions{configure: func(cfg *Config) { ring.configure(cfg, rec) }})
	id := h.create(ids.Sandbox(), snapshotResources(1)).GetSandboxId()
	if err := saveSnapshot(t.Context(), h.mg, id, "ring"); err != nil {
		t.Errorf("SaveSnapshot of a slow guest: %v", err)
	}
	if knocks, _ := ring.state(); knocks != 1 {
		t.Errorf("%d connections to a guest that answers, want 1", knocks)
	}
	if logs := append(ringLogs(t, rec, ringFilledLog), ringLogs(t, rec, ringCappedLog)...); len(logs) != 0 {
		t.Errorf("a slow guest was logged as silent: %v", logs)
	}
	if got := h.mg.ringFillTotal.Load(); got != 0 {
		t.Errorf("%d fills counted, want none", got)
	}
}

// TestRingFillCapped: a VM that had its fills of the hour gets none; the old
// failure stands, with its own WARN.
func TestRingFillCapped(t *testing.T) {
	t.Parallel()
	ring, rec := &ringFake{after: "Freeze"}, &snapshotWarnRecorder{}
	h := newHarness(t, harnessOptions{configure: func(cfg *Config) {
		ring.configure(cfg, rec)
		cfg.SnapshotCleanupTimeout = 1500 * time.Millisecond
	}})
	id := h.create(ids.Sandbox(), snapshotResources(1)).GetSandboxId()
	v, err := h.mg.lookup(id)
	if err != nil {
		t.Fatal(err)
	}
	for range ringFillsPerHour {
		if ok, _, _ := h.mg.admitRingFill(v); !ok {
			t.Fatal("a fill within the cap was refused")
		}
	}
	if err := saveSnapshot(t.Context(), h.mg, id, "ring"); status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("SaveSnapshot past the cap = %v, want DeadlineExceeded", err)
	}
	if logs := ringLogs(t, rec, ringFilledLog); len(logs) != 0 {
		t.Errorf("a fill past the cap: %v", logs)
	}
	logs := ringLogs(t, rec, ringCappedLog)
	if len(logs) != 1 || logs[0]["sandbox"].String() != id || logs[0]["vm_fills"].Uint64() != ringFillsPerHour {
		t.Errorf("the cap's log: %v; want one line for %s with %d fills", logs, id, ringFillsPerHour)
	}
	if knocks, open := ring.state(); knocks != 1 || open != 0 {
		t.Errorf("%d connections, %d still open; want only the first, closed", knocks, open)
	}
}

// TestAdmitRingFill: three fills in an hour for each VM; the totals go on.
func TestAdmitRingFill(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	m := &Manager{now: func() time.Time { return now }}
	a, b := &vm{id: "a"}, &vm{id: "b"}
	for i, step := range []struct {
		wait     time.Duration
		v        *vm
		ok       bool
		vm, node uint64
	}{
		{0, a, true, 1, 1},
		{20 * time.Minute, a, true, 2, 2},
		{20 * time.Minute, a, true, 3, 3},
		{19 * time.Minute, a, false, 3, 3},
		{0, b, true, 1, 4},
		{time.Minute, a, true, 4, 5}, // the first is an hour old
		{0, a, false, 4, 5},
	} {
		now = now.Add(step.wait)
		if ok, vm, node := m.admitRingFill(step.v); ok != step.ok || vm != step.vm || node != step.node {
			t.Errorf("step %d, vm %s: %v with totals %d and %d, want %v with %d and %d", i, step.v.id, ok, vm, node, step.ok, step.vm, step.node)
		}
	}
}
