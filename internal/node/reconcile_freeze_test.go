package node

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/guest"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// recoverFreezer is a countingFreezer whose first Freeze runs first before it
// takes effect: the ioctl of a guest that is slow to freeze.
type recoverFreezer struct {
	countingFreezer
	once  sync.Once
	first func()
}

func (f *recoverFreezer) Freeze() error {
	if f.first != nil {
		f.once.Do(f.first)
	}
	return f.countingFreezer.Freeze()
}

// recoverGuest records the freeze calls that reach a guest. prepared answers
// them as an agent does that holds a lease of PrepareSuspend.
type recoverGuest struct {
	guestv1.GuestServer
	prepared bool
	onCall   func()

	mu    sync.Mutex
	calls []string
}

func (g *recoverGuest) note(call string) {
	g.mu.Lock()
	g.calls = append(g.calls, call)
	g.mu.Unlock()
	if g.onCall != nil {
		g.onCall()
	}
}

// seen is the calls so far, with repeats of one call as one.
func (g *recoverGuest) seen() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Compact(slices.Clone(g.calls))
}

func (g *recoverGuest) Freeze(ctx context.Context, req *guestv1.FreezeRequest) (*guestv1.FreezeResponse, error) {
	g.note("Freeze")
	if g.prepared {
		return nil, status.Error(codes.FailedPrecondition, "the guest is prepared for a memory snapshot")
	}
	return g.GuestServer.Freeze(ctx, req)
}

func (g *recoverGuest) Thaw(ctx context.Context, req *guestv1.ThawRequest) (*guestv1.ThawResponse, error) {
	if req.GetLeaseToken() == "" {
		g.note("Thaw()")
	} else {
		g.note("Thaw(token)")
	}
	if g.prepared {
		return nil, status.Error(codes.FailedPrecondition, "stale freeze lease token")
	}
	return g.GuestServer.Thaw(ctx, req)
}

// recoverFreezeHarness is a node that starts over a VM that was READY and still
// runs, whose guest is g. configure may be nil.
func recoverFreezeHarness(t *testing.T, id string, g guestv1.GuestServer, bound time.Duration, configure func(*Config)) *harness {
	t.Helper()
	const cid = 16
	var exe string
	return newHarness(t, harnessOptions{
		fallback:  g,
		stubGuest: true,
		prepare: func(t *testing.T, dataDir, imageDir string) {
			t.Helper()
			prepareVM(t, dataDir, imageDir, id, cid, 0)
			helper, helperExe := spawnNodeHelper(t, id, qemu.Config{
				SandboxID: id,
				WorkDir:   filepath.Join(dataDir, "vms", id),
				ImageDir:  filepath.Join(imageDir, testImageID),
				DiskPath:  filepath.Join(dataDir, "vms", id, "disk.qcow2"),
				VCPUs:     2,
				MemoryMiB: 2048,
				VsockCID:  cid,
			})
			exe = helperExe
			store, err := storage.Open(storage.Config{
				DataDir: dataDir, ImageDir: imageDir, Imager: &fakeImager{diskGiB: defaultTestBaseGiB},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := store.CommitRunning(id, helper.Process.Pid); err != nil {
				store.Close()
				t.Fatal(err)
			}
			if _, err := store.CommitReady(id, time.Now().UnixMilli()); err != nil {
				store.Close()
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
		},
		configure: func(cfg *Config) {
			cfg.qemuExe = exe
			cfg.SnapshotCleanupTimeout = bound
			if configure != nil {
				configure(cfg)
			}
		},
	})
}

// TestRecoverGuestFreeze: a node that takes over a running VM asks whether its
// guest is frozen before it freezes anything. A guest that isn't frozen is
// READY however long a freeze would take (NotFrozen); a freeze of the old node
// is found and thawed (Frozen), also one that still runs when the next node
// asks (FreezeStillRuns); and a guest under a lease of PrepareSuspend is not
// READY (Prepared).
func TestRecoverGuestFreeze(t *testing.T) {
	const lease = 120_000
	for _, tc := range []struct {
		name string
		// bound is the node's SnapshotCleanupTimeout; zero is the default.
		bound    time.Duration
		prepared bool
		// before is what the old node left behind in the guest.
		before func(t *testing.T, svc *guest.Service, fz *recoverFreezer, g *recoverGuest)
		state  nodev1.VMState
		err    string
		// freezes and thaws are how often the file system froze and thawed.
		freezes, thaws int
		calls          []string
	}{
		{
			name:  "NotFrozen",
			bound: time.Second,
			before: func(_ *testing.T, _ *guest.Service, fz *recoverFreezer, _ *recoverGuest) {
				// Only the first freeze passes the node's bound.
				fz.first = func() { time.Sleep(3 * time.Second) }
			},
			state: nodev1.VMState_VM_STATE_READY,
			calls: []string{"Thaw()"},
		},
		{
			name: "Frozen",
			before: func(t *testing.T, svc *guest.Service, _ *recoverFreezer, _ *recoverGuest) {
				t.Helper()
				if _, err := svc.Freeze(t.Context(), &guestv1.FreezeRequest{LeaseMs: lease}); err != nil {
					t.Fatalf("the old node's Freeze: %v", err)
				}
			},
			state:   nodev1.VMState_VM_STATE_READY,
			freezes: 1,
			thaws:   1,
			calls:   []string{"Thaw()", "Freeze", "Thaw(token)"},
		},
		{
			name: "FreezeStillRuns",
			before: func(t *testing.T, svc *guest.Service, fz *recoverFreezer, g *recoverGuest) {
				t.Helper()
				entered, release := make(chan struct{}), make(chan struct{})
				free := sync.OnceFunc(func() { close(release) })
				t.Cleanup(free)
				fz.first = func() {
					close(entered)
					<-release
				}
				// The freeze ends only after the next node's first call reached
				// the agent and had the time to wait behind it.
				g.onCall = func() { time.AfterFunc(100*time.Millisecond, free) }
				ctx, die := context.WithCancel(t.Context())
				t.Cleanup(die)
				go func() {
					_, _ = svc.Freeze(ctx, &guestv1.FreezeRequest{LeaseMs: lease}) // nobody is left to read the answer
				}()
				select {
				case <-entered:
				case <-time.After(10 * time.Second):
					t.Fatal("the old node's Freeze never began")
				}
				die()
			},
			state:   nodev1.VMState_VM_STATE_READY,
			freezes: 1,
			thaws:   1,
			calls:   []string{"Thaw()", "Freeze", "Thaw(token)"},
		},
		{
			name:     "Prepared",
			bound:    time.Second,
			prepared: true,
			state:    nodev1.VMState_VM_STATE_FAILED,
			err:      "discover surviving freeze",
			calls:    []string{"Thaw()", "Freeze"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fz := &recoverFreezer{}
			svc, err := guest.New(guest.Config{
				Version: "test", UID: os.Getuid(), GID: os.Getgid(), NoSetGroups: true,
				HomeRoot: t.TempDir(), TmpRoot: t.TempDir(), Freezer: fz,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				if err := svc.Shutdown(ctx); err != nil {
					t.Errorf("guest Shutdown: %v", err)
				}
			})
			g := &recoverGuest{GuestServer: svc, prepared: tc.prepared}
			if tc.before != nil {
				tc.before(t, svc, fz, g)
			}
			id := ids.Sandbox()
			h := recoverFreezeHarness(t, id, g, tc.bound, nil)
			vm, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
			if err != nil || vm.GetState() != tc.state || !strings.Contains(vm.GetError(), tc.err) {
				t.Fatalf("recovered VM = %v %q, %v; want %v with %q", vm.GetState(), vm.GetError(), err, tc.state, tc.err)
			}
			freezes, thaws, frozen := fz.state()
			if frozen {
				t.Errorf("the recovered VM is %v and its guest's file system is frozen", vm.GetState())
			}
			if freezes != tc.freezes || thaws != tc.thaws {
				t.Errorf("the guest froze %d times and thawed %d times, want %d and %d", freezes, thaws, tc.freezes, tc.thaws)
			}
			if got := g.seen(); !slices.Equal(got, tc.calls) {
				t.Errorf("the node's freeze calls = %v, want %v", got, tc.calls)
			}
			if _, err := os.Stat(filepath.Join(h.dataDir, "vms", id, "disk.qcow2")); err != nil {
				t.Errorf("the recovered VM's disk: %v", err)
			}
		})
	}
}
