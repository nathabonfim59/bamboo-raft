package node

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// bootTimeoutSlowCopy returns a snapshot copy that, while slow is set, takes
// delay (or until ctx ends) before copying, and signals entered once.
func bootTimeoutSlowCopy(slow *atomic.Bool, delay time.Duration, entered chan<- struct{}) func(context.Context, *os.File, *os.File) error {
	var sent atomic.Bool
	return func(ctx context.Context, source, destination *os.File) error {
		if slow.Load() {
			if entered != nil && sent.CompareAndSwap(false, true) {
				close(entered)
			}
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return copyTestFile(ctx, source, destination)
	}
}

// TestBootTimeoutDoesNotBoundSnapshotCopy: the local copy of a snapshot is
// as long as the disk is large; only the worker bounds it, and BootTimeout
// starts again for the guest boot once the copy is done.
func TestBootTimeoutDoesNotBoundSnapshotCopy(t *testing.T) {
	var slow atomic.Bool
	h := newHarness(t, harnessOptions{
		bootTimeout: 300 * time.Millisecond,
		configure: func(cfg *Config) {
			cfg.snapshotOptions.Copy = bootTimeoutSlowCopy(&slow, 600*time.Millisecond, nil)
		},
	})
	source := h.create("bx_22222222", snapshotResources(1)).GetSandboxId()
	if err := saveSnapshot(t.Context(), h.mg, source, "big"); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	slow.Store(true)
	vm, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: "bx_33333333", FromSnapshot: "big", Resources: snapshotResources(1),
	})
	if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("CreateVM with a copy longer than BootTimeout = %v, %v; want READY", vm.GetState(), err)
	}
}

// TestBootTimeoutCreateFailsWithDeadlineExceeded: a guest that never answers
// within BootTimeout is a failed boot, not an abort: CreateVM answers
// DEADLINE_EXCEEDED naming the phase, and the FAILED record and its disk stay
// until DeleteVM.
func TestBootTimeoutCreateFailsWithDeadlineExceeded(t *testing.T) {
	h := newHarness(t, harnessOptions{
		fallback:    errorPingGuest{},
		stubGuest:   true,
		bootTimeout: 300 * time.Millisecond,
	})
	const id = "bx_22222222"
	_, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id, Resources: snapshotResources(1)})
	wantCode(t, err, codes.DeadlineExceeded)
	const want = "boot timed out after 300ms (waiting for the guest)"
	if msg := status.Convert(err).Message(); !strings.Contains(msg, want) {
		t.Fatalf("CreateVM message = %q, want it to contain %q", msg, want)
	}
	vm, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_FAILED {
		t.Fatalf("GetVM after boot timeout = %v, %v; want FAILED", vm, err)
	}
	if !strings.Contains(vm.GetError(), want) {
		t.Fatalf("VM.error = %q, want it to contain %q", vm.GetError(), want)
	}
	if _, err := os.Stat(h.mg.store.DiskPath(id)); err != nil {
		t.Fatalf("disk of the timed-out boot: %v", err)
	}
	meta, err := h.mg.store.ReadVM(id)
	if err != nil || !strings.Contains(meta.LastError, want) {
		t.Fatalf("persisted record = %+v, %v; want error %q", meta, err, want)
	}
	h.delete(id)
	if _, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetVM after DeleteVM = %v, want NOT_FOUND", err)
	}
	if _, err := os.Stat(h.mg.store.DiskPath(id)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("disk after DeleteVM: %v", err)
	}
}

// TestBootTimeoutStartFailsWithDeadlineExceeded: a StartVM whose guest never
// answers fails like a create (the launched boot's failure keeps the record
// FAILED, as for any other failure after launch), with DEADLINE_EXCEEDED.
func TestBootTimeoutStartFailsWithDeadlineExceeded(t *testing.T) {
	flaky := &flakyPing{}
	h := newHarness(t, harnessOptions{
		wrapGuest:   func(s guestv1.GuestServer) guestv1.GuestServer { return flaky.wrap(s) },
		bootTimeout: 300 * time.Millisecond,
	})
	const id = "bx_22222222"
	h.create(id, snapshotResources(1))
	if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	flaky.setFailing(true)
	_, err := h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id})
	wantCode(t, err, codes.DeadlineExceeded)
	const want = "boot timed out after 300ms (waiting for the guest)"
	if msg := status.Convert(err).Message(); !strings.Contains(msg, want) {
		t.Fatalf("StartVM message = %q, want it to contain %q", msg, want)
	}
	vm, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_FAILED || !strings.Contains(vm.GetError(), want) {
		t.Fatalf("GetVM after start timeout = %v, %v; want FAILED with %q", vm, err, want)
	}
	if _, err := os.Stat(h.mg.store.DiskPath(id)); err != nil {
		t.Fatalf("kept disk after the start timeout: %v", err)
	}
}

// TestBootTimeoutSlowCopyStillAborts: the copy runs outside BootTimeout but
// under the worker: the last waiter leaving or a DeleteVM during the copy
// still aborts the create and removes it.
func TestBootTimeoutSlowCopyStillAborts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cancel bool // cancel the only waiter; otherwise DeleteVM
	}{
		{name: "last waiter canceled", cancel: true},
		{name: "deleted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var slow atomic.Bool
			entered := make(chan struct{})
			h := newHarness(t, harnessOptions{
				bootTimeout: 300 * time.Millisecond,
				configure: func(cfg *Config) {
					cfg.snapshotOptions.Copy = bootTimeoutSlowCopy(&slow, time.Hour, entered)
				},
			})
			source := h.create("bx_22222222", snapshotResources(1)).GetSandboxId()
			if err := saveSnapshot(t.Context(), h.mg, source, "big"); err != nil {
				t.Fatalf("SaveSnapshot: %v", err)
			}
			slow.Store(true)
			const child = "bx_33333333"
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			createDone := make(chan error, 1)
			go func() {
				_, err := h.mg.CreateVM(ctx, &nodev1.CreateVMRequest{
					SandboxId: child, FromSnapshot: "big", Resources: snapshotResources(1),
				})
				createDone <- err
			}()
			select {
			case <-entered:
			case <-time.After(10 * time.Second):
				t.Fatal("snapshot copy never started")
			}
			// Past BootTimeout: the copy must still be running.
			time.Sleep(500 * time.Millisecond)
			select {
			case err := <-createDone:
				t.Fatalf("CreateVM ended during the copy: %v", err)
			default:
			}
			if tc.cancel {
				cancel()
				wantCode(t, <-createDone, codes.Canceled)
				waitFor(t, "abandoned create removed", func() bool {
					_, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: child})
					return status.Code(err) == codes.NotFound
				})
			} else {
				h.delete(child)
				wantCode(t, <-createDone, codes.Aborted)
				if _, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: child}); status.Code(err) != codes.NotFound {
					t.Fatalf("GetVM after DeleteVM = %v, want NOT_FOUND", err)
				}
			}
			if _, err := os.Stat(h.mg.store.VMDir(child)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("aborted create left its directory: %v", err)
			}
		})
	}
}

// TestSnapshotCopyFailureReportsRealCause: a snapshot copy that fails (here,
// out of disk space) has storage remove the half-built directory; the
// caller sees that cause, not the missing manifest, and the create leaves
// nothing behind.
func TestSnapshotCopyFailureReportsRealCause(t *testing.T) {
	var failCopy atomic.Bool
	h := newHarness(t, harnessOptions{configure: func(cfg *Config) {
		cfg.snapshotOptions.Copy = func(ctx context.Context, source, destination *os.File) error {
			if failCopy.Load() {
				return errors.New("write disk: no space left on device")
			}
			return copyTestFile(ctx, source, destination)
		}
	}})
	source := h.create("bx_22222222", snapshotResources(1)).GetSandboxId()
	if err := saveSnapshot(t.Context(), h.mg, source, "big"); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	failCopy.Store(true)
	const child = "bx_33333333"
	_, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: child, FromSnapshot: "big", Resources: snapshotResources(1),
	})
	wantCode(t, err, codes.Internal)
	msg := status.Convert(err).Message()
	if !strings.Contains(msg, "no space left on device") || strings.Contains(msg, manifestTestName) {
		t.Fatalf("CreateVM message = %q, want the copy's cause and no manifest error", msg)
	}
	if _, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: child}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetVM after a failed copy = %v, want NOT_FOUND", err)
	}
	h.mg.mu.Lock()
	held := h.mg.reserved.vcpus
	h.mg.mu.Unlock()
	if held != snapshotResources(1).GetVcpus() {
		t.Fatalf("reserved vCPUs after the failed child = %d, want only the source's", held)
	}
	// The id is free again: a new create (the copy fixed) succeeds.
	failCopy.Store(false)
	createChild(t, h.mg, child, "big", 1)
}

// manifestTestName is the VM manifest's file name, which a failed create's
// error must not mention.
const manifestTestName = "vm.json"
