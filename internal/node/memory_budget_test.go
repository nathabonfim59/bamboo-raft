package node

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// budgetNeed is what a suspend of the 2 GiB test VM reserves.
const budgetNeed = 2<<30 + suspendSpaceMargin

// budgetInfo reads Info.
func budgetInfo(t *testing.T, e *memEnv) *nodev1.InfoResponse {
	t.Helper()
	info, err := e.h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	return info
}

// TestMemoryBudgetReserve: the budget and the disk each refuse a reservation
// by one byte, and a refused reservation holds nothing.
func TestMemoryBudgetReserve(t *testing.T) {
	cases := []struct {
		name   string
		budget uint64
		free   uint64
		want   bool
	}{
		{"budget exact", budgetNeed, 1 << 40, true},
		{"budget one short", budgetNeed - 1, 1 << 40, false},
		{"budget off", 0, 1 << 40, false},
		{"disk exact", 1 << 40, budgetNeed + 1<<30, true}, // the VM's own disk is promised: 1 GiB
		{"disk one short", 1 << 40, budgetNeed + 1<<30 - 1, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := memSetup(t, func(cfg *Config) { cfg.MemorySnapshotsMax = tc.budget })
			e.h.mg.diskFree = func() (uint64, error) { return tc.free, nil }
			res, ok := e.h.mg.reserveMemory(2 << 30)
			if ok != tc.want {
				t.Fatalf("reserveMemory = %v, want %v", ok, tc.want)
			}
			if got := e.h.mg.memoryReservedBytes(); ok != (got == budgetNeed) || (!ok && got != 0) {
				t.Fatalf("reserved %d after ok=%v", got, ok)
			}
			res.release()
			res.release() // twice: no effect
			if got := e.h.mg.memoryReservedBytes(); got != 0 {
				t.Fatalf("reserved %d after release", got)
			}
		})
	}
}

// TestMemoryBudgetConcurrent: reservations that together do not fit never
// both succeed, however they race (run under -race).
func TestMemoryBudgetConcurrent(t *testing.T) {
	const fit, tries = 3, 24
	e := memSetup(t, func(cfg *Config) { cfg.MemorySnapshotsMax = fit * budgetNeed })
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		held []*memReservation
	)
	for range tries {
		wg.Go(func() {
			if res, ok := e.h.mg.reserveMemory(2 << 30); ok {
				mu.Lock()
				held = append(held, res)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(held) != fit || e.h.mg.memoryReservedBytes() != fit*budgetNeed {
		t.Fatalf("%d reservations of %d, %d bytes reserved; want %d and %d", len(held), tries, e.h.mg.memoryReservedBytes(), fit, uint64(fit*budgetNeed))
	}
	held[0].release()
	if _, ok := e.h.mg.reserveMemory(2 << 30); !ok {
		t.Fatal("no room after a release")
	}
}

// TestSuspendVMConcurrentReservation: a suspend that finds another's
// reservation in flight, which together do not fit, gets no_space and a plain
// stop; once the other is gone it succeeds.
func TestSuspendVMConcurrentReservation(t *testing.T) {
	e := memSetup(t, func(cfg *Config) { cfg.MemorySnapshotsMax = budgetNeed + 1<<20 })
	other, ok := e.h.mg.reserveMemory(1 << 30) // another suspend's save in flight
	if !ok {
		t.Fatal("the first reservation was refused")
	}
	mk, _ := e.key(e.id)
	e.wantRefused(e.suspend(e.id, mk), e.id, refusedNoSpace)
	if got := e.h.mg.memoryReservedBytes(); got != other.bytes {
		t.Fatalf("a refused suspend left reserved %d, want %d", got, other.bytes)
	}
	other.release()

	e = memSetup(t, func(cfg *Config) { cfg.MemorySnapshotsMax = budgetNeed + 1<<20 })
	mk, _ = e.key(e.id)
	if vm := e.suspend(e.id, mk); vm.Memory == nil {
		t.Fatalf("a suspend with the room refused: %q", vm.MemoryRefused)
	}
}

// TestSuspendVMGivesBack: after a save the node holds the file's real size and
// nothing is reserved; after every failure the held bytes are what they were
// and nothing is reserved.
func TestSuspendVMGivesBack(t *testing.T) {
	t.Run("Success", func(t *testing.T) {
		e := memSetup(t, nil)
		mk, _ := e.key(e.id)
		vm := e.suspend(e.id, mk)
		if vm.Memory == nil {
			t.Fatalf("refused %q", vm.MemoryRefused)
		}
		if got := e.h.mg.memoryReservedBytes(); got != 0 {
			t.Errorf("reserved %d after a save", got)
		}
		if got := e.h.mg.memorySnapshotBytes(); got != vm.Memory.SizeBytes || got == 0 {
			t.Errorf("held %d, want the file's %d", got, vm.Memory.SizeBytes)
		}
		if info := budgetInfo(t, e); info.MemorySnapshotBytes != vm.Memory.SizeBytes {
			t.Errorf("Info.memory_snapshot_bytes = %d, want %d", info.MemorySnapshotBytes, vm.Memory.SizeBytes)
		}
	})
	failures := []struct {
		name  string
		setup func(e *memEnv)
	}{
		{"GuestRefuses", func(e *memEnv) { e.faults.set(e.id, MemoryStepPrepare, refusedGuest) }},
		{"SaveFault", func(e *memEnv) { e.faults.set(e.id, MemoryStepSave, refusedSaveFailed) }},
		{"MigrationFailed", func(e *memEnv) { e.q.setMode(memMigrateFailed) }},
		{"NestedKVM", func(e *memEnv) { e.guest.kvm = true }},
	}
	for _, tc := range failures {
		t.Run(tc.name, func(t *testing.T) {
			e := memSetup(t, nil)
			tc.setup(e)
			mk, _ := e.key(e.id)
			if vm := e.suspend(e.id, mk); vm.Memory != nil {
				t.Fatalf("the failure kept memory %v", vm.Memory)
			}
			if got := e.h.mg.memoryReservedBytes(); got != 0 {
				t.Errorf("reserved %d after a failure", got)
			}
			if got := e.h.mg.memorySnapshotBytes(); got != 0 {
				t.Errorf("held %d after a failure", got)
			}
		})
	}
}

// TestMemoryBudgetHeldCounts: bytes a snapshot already holds count against the
// budget, and the budget bounds a second sandbox's suspend.
func TestMemoryBudgetHeldCounts(t *testing.T) {
	e := memSetup(t, nil)
	mk, _ := e.key(e.id)
	vm := e.suspend(e.id, mk)
	if vm.Memory == nil {
		t.Fatalf("refused %q", vm.MemoryRefused)
	}
	held := vm.Memory.SizeBytes
	second := e.create()
	e.h.mg.cfg.MemorySnapshotsMax = held + budgetNeed - 1
	if res, ok := e.h.mg.reserveMemory(2 << 30); ok {
		res.release()
		t.Fatal("a reservation fit one byte over the budget")
	}
	e.h.mg.cfg.MemorySnapshotsMax = held + budgetNeed
	mk2, _ := e.key(second)
	if vm := e.suspend(second, mk2); vm.Memory == nil {
		t.Fatalf("a suspend that fits was refused: %q", vm.MemoryRefused)
	}
	if got := e.h.mg.memorySnapshotBytes(); got <= held {
		t.Errorf("held %d after two snapshots, want more than %d", got, held)
	}
}

// TestInfoMemoryBudgetNumbers: memory_snapshot_bytes counts the snapshots'
// records only; a reservation in flight lowers disk_free_mib and not
// memory_snapshot_bytes; a snapshot's file, already off the disk's free
// space, is not taken off again.
func TestInfoMemoryBudgetNumbers(t *testing.T) {
	e := memSetup(t, nil)
	const free = 100 << 30
	e.h.mg.diskFree = func() (uint64, error) { return free, nil }
	before := budgetInfo(t, e)
	res, ok := e.h.mg.reserveMemory(2 << 30)
	if !ok {
		t.Fatal("reservation refused")
	}
	during := budgetInfo(t, e)
	if during.MemorySnapshotBytes != 0 {
		t.Errorf("memory_snapshot_bytes = %d with only a reservation", during.MemorySnapshotBytes)
	}
	if got, want := before.DiskFreeMib-during.DiskFreeMib, uint64(budgetNeed>>20); got != want {
		t.Errorf("disk_free_mib fell by %d, want %d", got, want)
	}
	res.release()
	mk, _ := e.key(e.id)
	vm := e.suspend(e.id, mk)
	if vm.Memory == nil {
		t.Fatalf("refused %q", vm.MemoryRefused)
	}
	after := budgetInfo(t, e)
	if after.MemorySnapshotBytes != vm.Memory.SizeBytes {
		t.Errorf("memory_snapshot_bytes = %d, want %d", after.MemorySnapshotBytes, vm.Memory.SizeBytes)
	}
	// The statfs number is injected here, so nothing but the VM's disk promise
	// may differ from the start: the file is not charged a second time.
	if after.DiskFreeMib != before.DiskFreeMib {
		t.Errorf("disk_free_mib %d after the snapshot, %d before", after.DiskFreeMib, before.DiskFreeMib)
	}
}

// copyTestImage copies image directory from to a new id and rewrites the
// manifest's id, as an operator renaming a copied image directory does.
func copyTestImage(t *testing.T, root, from, to string) {
	t.Helper()
	src, dst := filepath.Join(root, from), filepath.Join(root, to)
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, ent := range entries {
		raw, err := os.ReadFile(filepath.Join(src, ent.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if ent.Name() == "manifest.json" {
			raw = bytes.Replace(raw, []byte(`"id":"`+from+`"`), []byte(`"id":"`+to+`"`), 1)
			if !bytes.Contains(raw, []byte(`"id":"`+to+`"`)) {
				t.Fatalf("manifest has no id to rename: %s", raw)
			}
		}
		if err := os.WriteFile(filepath.Join(dst, ent.Name()), raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// TestDefaultImageFollowsCopiedImage (for the pool's stale-image stage): an
// image directory copied under a new manifest id is accepted when the node
// restarts with that id as its default image; Info follows, a create without
// an image uses it, and a VM of the old image still starts while that stays
// installed. Switching back to the old id on a further restart works too.
func TestDefaultImageFollowsCopiedImage(t *testing.T) {
	const newImage = "test-v1"
	h := newHarness(t, harnessOptions{})
	oldID := ids.Sandbox()
	h.create(oldID, nil)
	if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: oldID, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	copyTestImage(t, h.imageDir, testImageID, newImage)

	imageOf := func(h *harness, id string) string {
		t.Helper()
		meta, err := h.mg.store.ReadVM(id)
		if err != nil {
			t.Fatal(err)
		}
		return meta.Image
	}
	wantInfo := func(h *harness, def string) {
		t.Helper()
		info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, img := range info.GetImages() {
			got = append(got, img.GetId())
		}
		if info.GetDefaultImage() != def || !slices.Equal(got, []string{testImageID, newImage}) {
			t.Fatalf("Info: default %q images %q; want %q and both installed", info.GetDefaultImage(), got, def)
		}
	}

	h2 := stopStartReopen(t, h, "/nonexistent/qemu-system-x86_64", func(cfg *Config) { cfg.DefaultImage = newImage }, nil)
	wantInfo(h2, newImage)
	fresh := ids.Sandbox()
	h2.create(fresh, nil)
	if got := imageOf(h2, fresh); got != newImage {
		t.Errorf("a create without an image used %q, want %q", got, newImage)
	}
	started, err := h2.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: oldID})
	if err != nil || started.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("StartVM of a VM of the old image: %v, %v", started.GetState(), err)
	}
	if got := imageOf(h2, oldID); got != testImageID {
		t.Errorf("the old VM's image is %q, want %q", got, testImageID)
	}

	h3 := stopStartReopen(t, h2, "/nonexistent/qemu-system-x86_64", func(cfg *Config) { cfg.DefaultImage = testImageID }, nil)
	wantInfo(h3, testImageID)
	back := ids.Sandbox()
	h3.create(back, nil)
	if got := imageOf(h3, back); got != testImageID {
		t.Errorf("a create after switching back used %q, want %q", got, testImageID)
	}
	if got := imageOf(h3, fresh); got != newImage {
		t.Errorf("the VM of the new image has image %q, want %q", got, newImage)
	}
}
