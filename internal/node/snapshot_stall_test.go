package node

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/guest"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Snapshots of a guest that is slow to freeze its file system. The snapshot
// fails; the VM stays READY while the node waits for the guest to thaw (the
// settle) and is FAILED only when that takes too long.

const (
	// stallCleanup is the node's SnapshotCleanupTimeout: the freeze outlasts it
	// in every case that holds it.
	stallCleanup = 200 * time.Millisecond
	// stallWait bounds every wait for something that must happen.
	stallWait = 10 * time.Second
	// stallLong is a bound of the settle that no case reaches.
	stallLong = 5 * time.Minute

	stallLogStart = "node: a snapshot failed while its guest froze; waiting for the guest to thaw"
	stallLogEnd   = "node: the guest is thawed after a failed snapshot"
)

// stallSeams sets how long the settle waits for the guest, and a hook that runs
// when it gives up, before it takes the VM's lock.
func stallSeams(cfg *Config, settle time.Duration, giveUp func()) {
	cfg.snapshotSettle, cfg.beforeSettleGiveUp = settle, giveUp
}

// stallFreezer is a countingFreezer whose first Freeze, once held, waits for
// free: the ioctl of a guest that is slow to freeze.
type stallFreezer struct {
	countingFreezer
	hold    bool
	once    sync.Once
	entered chan struct{} // closed when the held Freeze began
	release chan struct{}
	free    func()
}

func (f *stallFreezer) Freeze() error {
	if f.hold {
		f.once.Do(func() {
			close(f.entered)
			<-f.release
		})
	}
	return f.countingFreezer.Freeze()
}

// stallGuest counts the Freeze calls that reach a guest. With errorOnce its
// first Thaw answers an error and every later one doesn't answer at all.
type stallGuest struct {
	guestv1.GuestServer
	errorOnce bool
	freezes   atomic.Int32
	thaws     atomic.Int32
}

func (g *stallGuest) Freeze(ctx context.Context, req *guestv1.FreezeRequest) (*guestv1.FreezeResponse, error) {
	g.freezes.Add(1)
	return g.GuestServer.Freeze(ctx, req)
}

func (g *stallGuest) Thaw(ctx context.Context, req *guestv1.ThawRequest) (*guestv1.ThawResponse, error) {
	first := g.thaws.Add(1) == 1
	switch {
	case !g.errorOnce:
		return g.GuestServer.Thaw(ctx, req)
	case first:
		return nil, status.Error(codes.Internal, "thaw: injected")
	}
	<-ctx.Done()
	return nil, status.FromContextError(ctx.Err()).Err()
}

// stallOptions is what a case changes.
type stallOptions struct {
	// errorOnce is stallGuest's; the first Freeze is then not held.
	errorOnce bool
	// lease is the node's SnapshotLease; zero is the default.
	lease time.Duration
	// settle is how long the settle waits; zero is stallLong.
	settle time.Duration
	giveUp func()
}

// stallEnv is a READY VM whose guest holds its first Freeze.
type stallEnv struct {
	*snapvmEnv
	freezer *stallFreezer
	guest   *stallGuest
	logs    *snapshotWarnRecorder
}

func stallSetup(t *testing.T, opts stallOptions) *stallEnv {
	t.Helper()
	fz := &stallFreezer{hold: !opts.errorOnce, entered: make(chan struct{}), release: make(chan struct{})}
	fz.free = sync.OnceFunc(func() { close(fz.release) })
	svc, err := guest.New(guest.Config{
		Version: "test", UID: os.Getuid(), GID: os.Getgid(), NoSetGroups: true,
		HomeRoot: t.TempDir(), TmpRoot: t.TempDir(), Freezer: fz,
	})
	if err != nil {
		t.Fatal(err)
	}
	e := &stallEnv{
		freezer: fz,
		guest:   &stallGuest{GuestServer: svc, errorOnce: opts.errorOnce},
		logs:    &snapshotWarnRecorder{},
	}
	dialer := newFakeGuestDialer(t)
	dialer.fallback = e.guest
	dialer.addService(svc)
	// It runs after the node's shutdown, and waits for the guest's handlers.
	t.Cleanup(func() {
		fz.free()
		dialer.stop(t)
	})
	e.snapvmEnv = snapvmSetup(t, func(cfg *Config) {
		cfg.GuestDialer = dialer
		cfg.Log = slog.New(e.logs)
		cfg.SnapshotCleanupTimeout = stallCleanup
		cfg.SnapshotLease = opts.lease
		settle := opts.settle
		if settle == 0 {
			settle = stallLong
		}
		stallSeams(cfg, settle, opts.giveUp)
	})
	return e
}

// stallCall is one of the two calls that freeze a guest.
type stallCall struct {
	name string
	run  func(ctx context.Context, e *stallEnv) error
}

var (
	stallSnapshotVM = stallCall{"SnapshotVM", func(ctx context.Context, e *stallEnv) error {
		_, err := e.h.mg.SnapshotVM(ctx, &nodev1.SnapshotVMRequest{SandboxId: e.id, ChainId: uuid.NewV7().String()})
		return err
	}}
	stallSaveSnapshot = stallCall{"SaveSnapshot", func(ctx context.Context, e *stallEnv) error {
		return saveSnapshot(ctx, e.h.mg, e.id, "stall-"+uuid.NewV7().String())
	}}
)

// begin starts c and returns once the guest's Freeze runs. The channel gets
// the call's error.
func (e *stallEnv) begin(t *testing.T, ctx context.Context, c stallCall) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- c.run(ctx, e) }()
	select {
	case <-e.freezer.entered:
	case err := <-done:
		t.Fatalf("%s ended before the guest's freeze: %v", c.name, err)
	case <-time.After(stallWait):
		t.Fatalf("%s never reached the guest's freeze", c.name)
	}
	return done
}

// ended is the error of a call that must fail in bounded time.
func (e *stallEnv) ended(t *testing.T, c stallCall, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		if err == nil {
			t.Fatalf("%s worked, though the guest never answered its Freeze", c.name)
		}
		return err
	case <-time.After(stallWait):
		t.Fatalf("%s did not end after its call was cut", c.name)
		return nil
	}
}

// cut runs c, cuts its call while the guest freezes and requires that only the
// snapshot failed. It returns when the call was cut. The freeze still runs.
func (e *stallEnv) cut(t *testing.T, c stallCall) time.Time {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := e.begin(t, ctx, c)
	at := time.Now()
	cancel()
	_ = e.ended(t, c, done)
	e.wantReady(t)
	return at
}

func (e *stallEnv) vm(t *testing.T) *nodev1.VM {
	t.Helper()
	vm, err := e.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: e.id})
	if err != nil {
		t.Fatalf("GetVM: %v", err)
	}
	return vm
}

func (e *stallEnv) wantReady(t *testing.T) {
	t.Helper()
	if vm := e.vm(t); vm.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("the VM is %v after a snapshot failed in a slow freeze, want READY: %s", vm.GetState(), vm.GetError())
	}
}

// stallEventually polls ok until it holds, for at most stallWait.
func stallEventually(ok func() bool) bool {
	for deadline := time.Now().Add(stallWait); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			return false
		}
	}
	return true
}

// wantAsked waits until the settle asked the guest for the first time: only
// from then on is a call sure to come during the settle. The first Thaw is the
// one question of the snapshot's own cleanup, which the held Freeze keeps
// waiting until the cleanup's time is over.
func (e *stallEnv) wantAsked(t *testing.T) {
	t.Helper()
	if !stallEventually(func() bool { return e.guest.thaws.Load() >= 2 }) {
		t.Fatalf("the settle never asked the guest: %d Thaw calls, want the cleanup's and one more", e.guest.thaws.Load())
	}
}

// wantSettled lets the guest's freeze end and requires that the node thaws the
// guest, long before a SaveSnapshot's lease would, and that the VM works.
func (e *stallEnv) wantSettled(t *testing.T) {
	t.Helper()
	e.freezer.free()
	if !stallEventually(func() bool {
		_, thaws, frozen := e.freezer.state()
		return thaws > 0 && !frozen
	}) {
		freezes, thaws, frozen := e.freezer.state()
		t.Fatalf("the guest is still frozen (%t) after its slow freeze ended: %d freezes, %d thaws", frozen, freezes, thaws)
	}
	e.wantReady(t)
	execWorks(t, e.h, e.id)
	for _, c := range []stallCall{stallSnapshotVM, stallSaveSnapshot} {
		var err error
		// The guest thaws a moment before the node has its answer.
		if !stallEventually(func() bool {
			err = c.run(t.Context(), e)
			return status.Code(err) != codes.Unavailable
		}) || err != nil {
			t.Fatalf("%s after the guest thawed: %v", c.name, err)
		}
	}
	e.wantReady(t)
}

// wantFailed waits for the VM to be FAILED and returns when it saw that.
func (e *stallEnv) wantFailed(t *testing.T) time.Time {
	t.Helper()
	if !stallEventually(func() bool { return e.vm(t).GetState() != nodev1.VMState_VM_STATE_READY }) {
		t.Fatal("the VM is still READY, want FAILED once the wait for its guest is over")
	}
	at := time.Now()
	assertSnapshotRuntimeFailed(t, e.h, e.id, snapshotResources(defaultTestBaseGiB))
	return at
}

// logged returns the records of message for the VM.
func (e *stallEnv) logged(message string) []slog.Record {
	e.logs.mu.Lock()
	defer e.logs.mu.Unlock()
	var out []slog.Record
	for _, rec := range e.logs.records {
		if rec.Message != message {
			continue
		}
		rec.Attrs(func(a slog.Attr) bool {
			if a.Key == "sandbox" && a.Value.String() == e.id {
				out = append(out, rec)
				return false
			}
			return true
		})
	}
	return out
}

// TestStalledSnapshotCut: a snapshot whose call is cut while the guest freezes
// fails alone. The freeze still takes effect later; the node finds it, thaws
// the guest and logs one WARN and one INFO.
func TestStalledSnapshotCut(t *testing.T) {
	for _, c := range []stallCall{stallSnapshotVM, stallSaveSnapshot} {
		t.Run(c.name, func(t *testing.T) {
			e := stallSetup(t, stallOptions{})
			e.cut(t, c)
			e.wantSettled(t)
			for _, want := range []struct {
				message string
				level   slog.Level
			}{{stallLogStart, slog.LevelWarn}, {stallLogEnd, slog.LevelInfo}} {
				stallEventually(func() bool { return len(e.logged(want.message)) > 0 })
				if got := e.logged(want.message); len(got) != 1 || got[0].Level != want.level {
					t.Errorf("%d records of %q, want one at %v: %v", len(got), want.message, want.level, got)
				}
			}
		})
	}
}

// TestStalledSnapshotLease: a first Freeze that outlasts its lease ends the
// snapshot then, not at the end of a much longer call.
func TestStalledSnapshotLease(t *testing.T) {
	const lease = 300 * time.Millisecond
	e := stallSetup(t, stallOptions{lease: lease})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	begin := time.Now()
	err := e.ended(t, stallSaveSnapshot, e.begin(t, ctx, stallSaveSnapshot))
	if ctx.Err() != nil {
		t.Fatalf("SaveSnapshot ended with its call after %v, want at the end of its %v lease: %v", time.Since(begin), lease, err)
	}
	e.wantReady(t)
}

// TestStalledSnapshotGivesUp: a guest that never thaws makes the VM FAILED, but
// only when the settle's time is over.
func TestStalledSnapshotGivesUp(t *testing.T) {
	const settle = 2 * time.Second
	e := stallSetup(t, stallOptions{settle: settle})
	at := e.cut(t, stallSaveSnapshot)
	if waited := e.wantFailed(t).Sub(at); waited < settle {
		t.Errorf("the VM is FAILED %v after its snapshot was cut, want not before %v", waited, settle)
	}
}

// TestStalledSnapshotRefusesSnapshotVM: a SnapshotVM during the settle is
// UNAVAILABLE at once and freezes nothing. One that doesn't freeze works.
func TestStalledSnapshotRefusesSnapshotVM(t *testing.T) {
	e := stallSetup(t, stallOptions{})
	e.cut(t, stallSaveSnapshot)
	freezes := e.guest.freezes.Load()
	ctx, cancel := context.WithTimeout(t.Context(), stallWait)
	defer cancel()
	if err := stallSnapshotVM.run(ctx, e); status.Code(err) != codes.Unavailable {
		t.Errorf("SnapshotVM while the guest is not proven thawed = %v, want UNAVAILABLE", err)
	}
	if got := e.guest.freezes.Load(); got != freezes {
		t.Errorf("the refused SnapshotVM sent %d Freeze calls, want none", got-freezes)
	}
	gen, err := e.snapshot(t, 0, uuid.NewV7().String(), new(false))
	if err != nil || gen.GetFrozen() {
		t.Errorf("SnapshotVM without a freeze = frozen %t, %v; want it to work", gen.GetFrozen(), err)
	}
	e.wantSettled(t)
}

// TestStalledSnapshotRefusesSaveSnapshot: a SaveSnapshot during the settle is
// UNAVAILABLE at once, freezes nothing and leaves no stage behind.
func TestStalledSnapshotRefusesSaveSnapshot(t *testing.T) {
	e := stallSetup(t, stallOptions{})
	e.cut(t, stallSnapshotVM)
	freezes := e.guest.freezes.Load()
	ctx, cancel := context.WithTimeout(t.Context(), stallWait)
	defer cancel()
	if err := stallSaveSnapshot.run(ctx, e); status.Code(err) != codes.Unavailable {
		t.Errorf("SaveSnapshot while the guest is not proven thawed = %v, want UNAVAILABLE", err)
	}
	if got := e.guest.freezes.Load(); got != freezes {
		t.Errorf("the refused SaveSnapshot sent %d Freeze calls, want none", got-freezes)
	}
	stages, err := os.ReadDir(filepath.Join(e.h.dataDir, "snapshots", "staging"))
	if err != nil || len(stages) != 0 {
		t.Errorf("the refused SaveSnapshot left %d stages, %v; want none", len(stages), err)
	}
	e.wantSettled(t)
}

// TestStalledSnapshotStop: a StopVM during the settle waits neither for the
// guest nor for the settle's end, and the VM is not FAILED when the settle's
// time would be over.
func TestStalledSnapshotStop(t *testing.T) {
	const settle = 4 * time.Second
	e := stallSetup(t, stallOptions{settle: settle})
	at := e.cut(t, stallSaveSnapshot)
	e.wantAsked(t)
	// The settle began after at, so its time is over only after this deadline.
	ctx, cancel := context.WithDeadline(t.Context(), at.Add(settle))
	defer cancel()
	vm, err := e.h.mg.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1})
	if err != nil || ctx.Err() != nil || vm.GetState() != nodev1.VMState_VM_STATE_STOPPED {
		t.Fatalf("StopVM while the guest is not proven thawed = %v, %v after %v; want STOPPED before the settle's %v are over",
			vm.GetState(), err, time.Since(at), settle)
	}
	time.Sleep(time.Until(at.Add(settle + stallCleanup + 500*time.Millisecond)))
	if vm := e.vm(t); vm.GetState() != nodev1.VMState_VM_STATE_STOPPED || vm.GetError() != "" {
		t.Errorf("the stopped VM is %v %q after the settle's time, want STOPPED", vm.GetState(), vm.GetError())
	}
}

// TestStalledSnapshotDelete: a DeleteVM during the settle doesn't wait for the
// guest.
func TestStalledSnapshotDelete(t *testing.T) {
	e := stallSetup(t, stallOptions{})
	e.cut(t, stallSaveSnapshot)
	e.wantAsked(t)
	ctx, cancel := context.WithTimeout(t.Context(), stallWait)
	defer cancel()
	if _, err := e.h.mg.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: e.id}); err != nil || ctx.Err() != nil {
		t.Fatalf("DeleteVM while the guest is not proven thawed = %v, want it done in time", err)
	}
	if _, err := e.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: e.id}); status.Code(err) != codes.NotFound {
		t.Errorf("GetVM after the delete = %v, want NOT_FOUND", err)
	}
}

// TestStalledSnapshotFailedDelete: a DeleteVM that fails gives the VM a new
// ready session over the same guest. The settle goes on in it: it still thaws
// the guest (Thaws), and it keeps its first deadline (GivesUp).
func TestStalledSnapshotFailedDelete(t *testing.T) {
	// failDelete makes a DeleteVM fail on its wait for the operation gate.
	failDelete := func(t *testing.T, e *stallEnv) {
		t.Helper()
		v, err := e.h.mg.lookup(e.id)
		if err != nil {
			t.Fatal(err)
		}
		if err := acquireVMOperation(t.Context(), v); err != nil {
			t.Fatal(err)
		}
		defer releaseVMOperation(v)
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		if _, err := e.h.mg.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: e.id}); err == nil {
			t.Fatal("DeleteVM worked though it never got the operation gate")
		}
	}
	t.Run("Thaws", func(t *testing.T) {
		e := stallSetup(t, stallOptions{})
		e.cut(t, stallSaveSnapshot)
		failDelete(t, e)
		e.wantReady(t)
		e.wantSettled(t)
	})
	t.Run("GivesUp", func(t *testing.T) {
		const settle = 4 * time.Second
		e := stallSetup(t, stallOptions{settle: settle})
		at := e.cut(t, stallSaveSnapshot)
		time.Sleep(time.Until(at.Add(settle / 2)))
		failDelete(t, e)
		e.wantReady(t)
		again := time.Now()
		failed := e.wantFailed(t)
		if waited := failed.Sub(at); waited < settle {
			t.Errorf("the VM is FAILED %v after its snapshot was cut, want not before %v", waited, settle)
		}
		if waited := failed.Sub(again); waited > settle-500*time.Millisecond {
			t.Errorf("the VM is FAILED only %v after the failed delete: its guest got a new deadline", waited)
		}
	})
}

// TestStalledSnapshotStopAtDeadline: the settle's time is over in the moment a
// StopVM takes the VM. The VM is STOPPED, and the settle doesn't make it FAILED.
func TestStalledSnapshotStopAtDeadline(t *testing.T) {
	over, goOn := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(goOn) })
	atEnd := sync.OnceFunc(func() { close(over) })
	e := stallSetup(t, stallOptions{settle: 500 * time.Millisecond, giveUp: func() {
		atEnd()
		<-goOn
	}})
	t.Cleanup(resume) // before the node's shutdown, which waits for the settle
	e.cut(t, stallSaveSnapshot)
	select {
	case <-over:
	case <-time.After(stallWait):
		t.Fatal("the settle never gave up")
	}
	ctx, cancel := context.WithTimeout(t.Context(), stallWait)
	defer cancel()
	if vm, err := e.h.mg.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1}); err != nil || vm.GetState() != nodev1.VMState_VM_STATE_STOPPED {
		t.Fatalf("StopVM as the settle gives up = %v, %v; want STOPPED", vm.GetState(), err)
	}
	v, err := e.h.mg.lookup(e.id)
	if err != nil {
		t.Fatal(err)
	}
	resume()
	// The shutdown returns only after the settle did.
	if err := e.h.mg.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if state := vmStateOf(v); state != nodev1.VMState_VM_STATE_STOPPED {
		t.Errorf("the stopped VM is %v after the settle gave up, want STOPPED", state)
	}
}

// TestStalledSnapshotShutdown: a node that shuts down while the guest is not
// proven thawed ends in bounded time and records no failure: the next node asks
// the guest again. Settle shuts down during the settle, Call during the
// snapshot's own Freeze.
func TestStalledSnapshotShutdown(t *testing.T) {
	shutdown := func(t *testing.T, e *stallEnv) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), stallWait)
		defer cancel()
		if err := e.h.mg.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown while the guest is not proven thawed: %v", err)
		}
	}
	wantNoError := func(t *testing.T, e *stallEnv) {
		t.Helper()
		store, err := storage.Open(storage.Config{
			DataDir: e.h.dataDir, ImageDir: e.h.imageDir, Imager: &fakeImager{diskGiB: defaultTestBaseGiB},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		meta, err := store.ReadVM(e.id)
		if err != nil {
			t.Fatal(err)
		}
		if meta.LastError != "" {
			t.Errorf("the node that shut down recorded a failure of the VM, want none: %s", meta.LastError)
		}
	}
	t.Run("Settle", func(t *testing.T) {
		e := stallSetup(t, stallOptions{})
		e.cut(t, stallSaveSnapshot)
		shutdown(t, e)
		wantNoError(t, e)
	})
	t.Run("Call", func(t *testing.T) {
		e := stallSetup(t, stallOptions{})
		done := e.begin(t, t.Context(), stallSaveSnapshot)
		shutdown(t, e)
		_ = e.ended(t, stallSaveSnapshot, done)
		wantNoError(t, e)
	})
}

// TestStalledSnapshotAnsweredError: a guest that answered a Thaw with an error
// is not merely slow, also when it doesn't answer the tries after that one. The
// VM is FAILED at once.
func TestStalledSnapshotAnsweredError(t *testing.T) {
	e := stallSetup(t, stallOptions{errorOnce: true})
	if err := stallSaveSnapshot.run(t.Context(), e); err == nil {
		t.Fatal("SaveSnapshot worked though its guest never thawed")
	}
	if vm := e.vm(t); vm.GetState() != nodev1.VMState_VM_STATE_FAILED || !strings.Contains(vm.GetError(), "snapshot recovery failed") {
		t.Fatalf("the VM is %v %q after its guest refused to thaw, want FAILED at once", vm.GetState(), vm.GetError())
	}
}
